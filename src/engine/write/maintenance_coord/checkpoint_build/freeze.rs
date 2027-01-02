//! Freeze one proposal against the current visible directories.
#[cfg(test)]
use std::collections::BTreeSet;
use std::sync::Arc;

use futures_util::FutureExt;

use super::columns::retain_trimmed_statistics;
use super::{FreezeState, Frozen, Proposal, Ready, Relocation, RetirementCandidates, charge};
use crate::checkpoint::analytics::format_error;
use crate::checkpoint::compaction::catalog::{Catalog, FileChange};
use crate::checkpoint::{bound, corrupt};
use crate::common::config::AnalyticsFormatLimits;
use crate::common::identity::MutationStamp;
use crate::directory::ExactLocation;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::format::records::{OriginalResult, RevisionRecord};
use crate::index::KeyCodec;
use crate::index::base::DirectorySnapshot;
use crate::object_store::ObjectIdentity;
use crate::object_store::control::{self, ControlError};
use crate::resources::Retained;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::{
    Coverage, DataFileRef, DirectoryKind, FileState, ObjectKind, ObjectRef, PageRef, SelectionMode,
    SelectionRoot, SubtreeSummary, row_selection, selection_span,
};
use crate::visibility::ReadView;
use crate::wal::{CommitBody, SchemaDefinition};
use crate::write::table_core::{check_compaction_enabled, prepare_compaction_catalog};

struct Roots {
    schema: Arc<ObjectRef>,
    retired: RetirementCandidates,
    manifest_limit: usize,
    generation: u64,
    target: u64,
    exact: crate::directory::checkpoint::Completed,
    files: Arc<crate::format::zonemap::Snapshot>,
    operations: Option<Arc<PageRef>>,
    revisions: Option<Arc<PageRef>>,
    relocation: Option<Relocation>,
    catalog: Option<Result<Arc<Catalog>, EngineError>>,
}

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
        if let Some(changes) = &self.ordinal {
            if self.view.base_manifest() != head.base_manifest()
                || self
                    .view
                    .directories()
                    .is_none_or(|v| v.generation != previous.generation)
                || self.view.checkpoint_csn() != previous.checkpoint
            {
                return Err(EngineError::CompactionNoBenefit);
            }
            if changes.is_empty()
                || self.mapping.is_some()
                || self.cut.is_some()
                || !self.removed.is_empty()
                || self.evidence.is_some()
                || !state.data.files.is_empty()
                || self.view.indexed_csn() != previous.checkpoint
                || self.view.tail().records().next().is_some()
            {
                return Err(corrupt("ordinal proposal changes row domain"));
            }
        }
        let target = if self.compacting() {
            previous.checkpoint
        } else {
            self.view.indexed_csn()
        };
        let commit = if self.mapping.is_some() {
            Some(self.prepare_physical(state, head.clone(), false).await?)
        } else {
            None
        };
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
        let physical_exact = if let Some(commit) = &commit {
            let changes = self.check_exact_origins(state, &previous, commit)?;
            Some(
                self.exact_directory(state, &previous, target, changes, &mut retired)
                    .await?,
            )
        } else {
            None
        };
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
        let retirement = self.mode() == super::ProposalMode::DirectRetirement;
        if !self.removed.is_empty() {
            let table = self.table.upgrade().ok_or(EngineError::Closed)?;
            check_compaction_enabled(&table)?;
            let plan = crate::write::table_core::compaction_lock(&table)?.require_candidate()?;
            if retirement {
                let current = previous
                    .files
                    .as_ref()
                    .ok_or(EngineError::CompactionNoBenefit)?
                    .file(&self.removed[0])
                    .map_err(format_error)?
                    .ok_or(EngineError::CompactionNoBenefit)?;
                plan.validate_retirement(&current)?;
            }
            if retirement != plan.retirement() || self.removed != plan.identity.inputs {
                return Err(EngineError::CompactionNoBenefit);
            }
            let evidence = self
                .evidence
                .as_ref()
                .ok_or_else(|| corrupt("compaction output proof missing"))?;
            if evidence.input_files != self.removed.len()
                || evidence.output_files != state.data.files.len()
                || evidence.output_files > plan.max_outputs(&table.service.config.compaction)
            {
                return Err(corrupt("compaction output proof shape"));
            }
        }
        let mut mutation_bytes = 0;
        let mut file_changes = Vec::new();
        let mut zonemap_entries = Vec::new();
        let mut statistics_reservations = Vec::new();
        let statistics_schema =
            crate::checkpoint::analytics::metadata::statistics_schema(self.view.schema());
        // Reuse the physical build receipts. Advancing cuts upload here.
        self.upload_files(
            state,
            &self.writer,
            deadline,
            self.config.upload_concurrency,
            false,
        )
        .await?;
        let _encoding = self.writer.enter_mandatory_encode();
        for key in &self.removed {
            charge(
                &mut mutation_bytes,
                key.encoded().len() as u64 + 256,
                self.config.memory_bytes,
            )?;
            file_changes.push(FileChange {
                closing: None,
                key: key.clone(),
                value: None,
                floor: None,
            });
        }
        for key in &self.removed {
            let file = previous
                .files
                .as_ref()
                .ok_or_else(|| corrupt("missing file metadata"))?
                .file(key)
                .map_err(format_error)?
                .ok_or(EngineError::CompactionNoBenefit)?;
            self.retire_file(state, &previous, &file, &mut retired)
                .await?;
        }
        if retirement || self.ordinal.is_some() {
            let exact = crate::directory::checkpoint::Completed::carry(&previous)?;
            if let Some(changes) = &self.ordinal {
                self.publish_columns(
                    changes,
                    state,
                    &previous,
                    &mut zonemap_entries,
                    &mut file_changes,
                    &mut retired,
                )
                .await?;
            }
            let files = self
                .file_metadata(state, &previous, zonemap_entries, &file_changes)
                .await?;
            let catalog = self.table.upgrade().and_then(|table| {
                prepare_compaction_catalog(
                    &table,
                    &previous,
                    generation,
                    &files,
                    &file_changes,
                    |key, field, block| self.ordinal.as_ref()?.get(key)?.known(field, block),
                )
            });
            return self.seal(
                state,
                &head,
                Roots {
                    schema,
                    retired,
                    manifest_limit,
                    generation,
                    target,
                    exact,
                    files,
                    operations: previous.operations.clone(),
                    revisions: previous.revisions.clone(),
                    relocation: None,
                    catalog,
                },
            );
        }
        let mut pk_writer = crate::directory::change_run::PkChangeWriter::new(
            state.data.sorted.dir(),
            self.config.analytics_sort_chunk_bytes(),
            self.config
                .temp_bytes
                .saturating_sub(self.cut.as_ref().map_or(0, |c| c.spill_bytes)),
        );
        let mut sorted = if commit.is_none() {
            Some(
                state
                    .data
                    .sorted
                    .open_async(self.config.analytics_sort_chunk_bytes())
                    .await?,
            )
        } else {
            None
        };
        let metadata_name = |state: &FreezeState, i: usize, id: &str| {
            if state.physical.removed_blooms(i).is_some() {
                format!("metadata-live-{id}")
            } else {
                format!("metadata-{id}")
            }
        };
        for i in 0..state.data.files.len() {
            let file = &state.data.files[i];
            let name = metadata_name(state, i, &file.id);
            let mut refs = Vec::with_capacity(1 + file.blooms.len());
            let sparse_name = format!("sparse-{}", file.id);
            let sparse_ref = state
                .objects
                .get(&sparse_name)
                .cloned()
                .ok_or_else(|| corrupt("missing uploaded sparse reference"))?;
            refs.push((None, sparse_ref));
            for (key, _) in &file.blooms {
                let bloom_name = format!("bloom-{}-{key}", file.id);
                let bloom_ref = state
                    .objects
                    .get(&bloom_name)
                    .cloned()
                    .ok_or_else(|| corrupt("missing uploaded bloom reference"))?;
                // Physical builds can upload before a catch-up invalidates a key.
                if state
                    .physical
                    .removed_blooms(i)
                    .is_some_and(|keys| keys.contains(key))
                {
                    retired.push(&self.writer, &bloom_ref)?;
                } else {
                    refs.push((Some(*key), bloom_ref));
                }
            }
            // This descriptor contains only object identities. Statistics and
            // Bloom payloads stay in their binary artifacts.
            self.issue_object(
                state,
                &name,
                ObjectKind::FileMetadata,
                serde_json::to_vec(&refs).map_err(corrupt)?,
                caps,
            )
            .await?;
        }
        state.finish_uploads().await?;
        let mut statistics = Vec::new().into_iter();
        for i in 0..state.data.files.len() {
            if statistics.len() == 0 {
                let end = i
                    .saturating_add(self.config.max_files)
                    .min(state.data.files.len());
                let mut sources = Vec::with_capacity(end - i);
                for file in &state.data.files[i..end] {
                    let retained = self.writer.reserve_artifact_metadata(
                        file.statistics_bytes
                            .saturating_add(file.statistics.length()),
                    )?;
                    statistics_reservations.push(retained);
                    sources.push((file.statistics.clone(), file.statistics_block.clone()));
                }
                let schema = statistics_schema.clone();
                statistics = crate::resources::pressure::blocking(move || {
                    sources
                        .into_iter()
                        .map(|(source, block)| {
                            let bytes = source.verified()?;
                            crate::format::page::decode_batch(
                                bytes::Bytes::from(bytes).slice(block),
                                schema.clone(),
                            )
                            .map_err(format_error)
                        })
                        .collect::<Result<Vec<_>, EngineError>>()
                })
                .await
                .map_err(crate::checkpoint::worker_error)??
                .into_iter();
            }
            let file = state.data.files[i].clone();
            let data_name = format!("data-{}", file.id);
            let data = state
                .objects
                .get(&data_name)
                .cloned()
                .ok_or_else(|| corrupt("missing uploaded data reference"))?;
            let metadata = state.receipt(&metadata_name(state, i, &file.id))?;
            let descriptor = Arc::new(
                DataFileRef::new(
                    file.id.clone(),
                    data,
                    file.rows,
                    *self.view.schema().fingerprint(),
                    1,
                    format
                        .layout()
                        .cluster_comparator(self.view.schema())
                        .and_then(|c| c.identity())
                        .map_err(corrupt)?,
                    file.cluster_min.clone(),
                    file.cluster_max.clone(),
                    metadata,
                    self.view.schema().limits().max_key_bytes,
                )
                .map_err(format_error)?,
            );
            let file_key = FileKey::from_file(&descriptor);
            let deleted = Arc::new(
                SelectionRoot::new(
                    previous.identity.table_id.clone(),
                    previous.identity.history_id.clone(),
                    file.id,
                    file.rows,
                    0,
                    SelectionMode::None,
                )
                .map_err(format_error)?,
            );
            let file_state = FileState::new(
                &previous.identity.table_id,
                &previous.identity.history_id,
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
            let file_state = state.physical.bind(i, file_state, &state.objects)?;
            let bindings = file_state.patches().clone().with_proof(file.proof.clone());
            let file_state = file_state.with_patches(bindings);
            let statistics = statistics
                .next()
                .ok_or_else(|| corrupt("missing staged statistics"))?;
            zonemap_entries.push(crate::storage::analytics::zonemap::Entry {
                file: file_state.data().clone(),
                sparse: state
                    .objects
                    .get(&format!("sparse-{}", file_state.data().file_id()))
                    .cloned()
                    .ok_or_else(|| corrupt("missing sparse reference"))?,
                blooms: file
                    .blooms
                    .iter()
                    .map(|(key, _)| {
                        state
                            .objects
                            .get(&format!("bloom-{}-{key}", file_state.data().file_id()))
                            .cloned()
                            .map(|object| (*key, object))
                            .ok_or_else(|| corrupt("missing Bloom reference"))
                    })
                    .collect::<Result<_, _>>()?,
                patches: file_state.patches().clone(),
                pk_covered: {
                    #[cfg(not(test))]
                    {
                        true
                    }
                    #[cfg(test)]
                    {
                        !uncovered_fixture(self.view.schema().identity())
                    }
                },
                statistics,
            });
            state
                .physical
                .apply(i, zonemap_entries.last_mut().expect("new entry"));
            output_states.push(file_state.clone());
            charge(
                &mut mutation_bytes,
                4096 + file_key.encoded().len() as u64,
                self.config.memory_bytes,
            )?;
            file_changes.push(FileChange {
                closing: Some(file.closing),
                key: file_key.clone(),
                value: Some(file_state),
                floor: Some(file.floor),
            });
            if let Some(sorted) = &mut sorted {
                for ordinal in 0..file.rows {
                    let row = sorted
                        .next_async()
                        .await?
                        .ok_or_else(|| corrupt("missing final file row"))?;
                    if row.cluster < file.cluster_min || row.cluster > file.cluster_max {
                        return Err(corrupt("final cluster extent"));
                    }
                    pk_writer.push(
                        row.primary,
                        Some(ExactLocation {
                            stamp: MutationStamp {
                                csn: row.csn,
                                mutation_ordinal: row.mutation,
                            },
                            file: file_key.clone(),
                            ordinal,
                        }),
                    )?;
                }
            }
        }
        if let Some(sorted) = &mut sorted
            && sorted.next_async().await?.is_some()
        {
            return Err(corrupt("unassigned final row"));
        }
        let codec = KeyCodec::new(self.view.schema().limits());
        if let Some(cut) = &self.cut {
            let mut deletes = cut
                .deletes
                .open_async(self.config.analytics_sort_chunk_bytes())
                .await?;
            while let Some(row) = deletes.next_async().await? {
                pk_writer.push(row.primary, None)?;
            }
        } else {
            for (key, winner) in self.view.roots().winners() {
                if winner.location.is_none() {
                    let physical = codec
                        .physical_primary(self.view.schema(), format.layout(), key)
                        .map_err(crate::checkpoint::key_error)?;
                    pk_writer.push(physical.as_bytes().to_vec(), None)?;
                }
            }
        }
        let mut hits = match &self.cut {
            Some(cut) => Some(cut.open(self.config.analytics_sort_chunk_bytes()).await?),
            None => None,
        };
        let mut live = self.view.roots().overlays();
        let deadline = state
            .deadline
            .ok_or_else(|| corrupt("selection deadline"))?;
        let selection_cap = format.limits().selection_page;
        let mut deferred = None;
        loop {
            let mut jobs = Vec::new();
            while jobs.len() < self.metadata_width() {
                let next = if deferred.is_some() {
                    deferred.take()
                } else if let Some(hits) = &mut hits {
                    hits.next(&previous, &self.config).await?
                } else {
                    live.next().map(|(k, o)| (k.clone(), o.clone()))
                };
                let Some((key, overlay)) = next else { break };
                let file = previous
                    .files
                    .as_ref()
                    .ok_or_else(|| corrupt("missing file metadata"))?
                    .file(&key)
                    .map_err(format_error)?
                    .ok_or_else(|| corrupt("overlay file absent from captured directory"))?;
                if FileKey::from_file(file.data()) != key {
                    return Err(corrupt("overlay FileID"));
                }
                bound(
                    "selection directory mutations",
                    overlay.page_numbers().len() as u64 * 512 + mutation_bytes,
                    self.config.memory_bytes,
                )?;

                let legacy = file
                    .patches()
                    .legacy(crate::format::LegacyPatch::Dynamic)
                    .is_some();
                if legacy && !jobs.is_empty() {
                    deferred = Some((key, overlay));
                    break;
                }
                let extra = if jobs.is_empty() {
                    0
                } else {
                    self.config.analytics_materialize_bytes() / 2
                };
                let lease = match self
                    .decode_lease(format.limits().zonemap.decoded.saturating_add(extra))
                {
                    Ok(lease) => lease,
                    Err(
                        EngineError::ReservationRejected(_) | EngineError::ResourceExhausted { .. },
                    ) if !jobs.is_empty() => {
                        deferred = Some((key, overlay));
                        break;
                    }
                    Err(e) => return Err(e),
                };
                jobs.push(
                    async move {
                        let mut pages = self.selection_pages(Some(deadline), &file, lease).await?;
                        if &row_selection::Domain::from_root(file.deleted()) != overlay.domain() {
                            return Err(corrupt("deletion source domain"));
                        }
                        for number in overlay.page_numbers() {
                            let (start, end) = selection_span(file.data().row_count(), number)
                                .map_err(format_error)?;
                            let cardinality = pages.cardinality(number);
                            if cardinality > end - start {
                                return Err(corrupt("deletion source domain"));
                            }
                            let mut positions = Vec::new();
                            let mut prior_count = 0;
                            let hidden = overlay.page_mask(number);
                            {
                                let prior = pages.page_mask(number);
                                for ordinal in start..end {
                                    let deleted = prior(ordinal - start);
                                    prior_count += u64::from(deleted);
                                    if deleted || hidden(ordinal - start).map_err(format_error)? {
                                        positions.push(ordinal);
                                    }
                                }
                            }
                            if prior_count != cardinality {
                                return Err(corrupt("deletion source page extent"));
                            }
                            let merged = row_selection::RowSelection::new(
                                overlay.domain().clone(),
                                row_selection::Membership::Positions(Arc::new(positions)),
                            )
                            .map_err(format_error)?;
                            let page = row_selection::SelectionPage::from_selection(
                                &merged,
                                number,
                                selection_cap,
                            )
                            .map_err(format_error)?
                            .ok_or_else(|| corrupt("empty changed deletion page"))?;
                            pages.replace(page);
                        }

                        let mut retire = Vec::new();
                        let trimmed = if legacy {
                            None
                        } else {
                            self.trim_sparse(
                                None,
                                deadline,
                                &file,
                                &overlay,
                                &pages,
                                self.cut.as_ref().map(|c| &c.columns),
                                &mut retire,
                            )
                            .await?
                        };
                        Ok::<_, EngineError>((key, file, overlay, pages, legacy, trimmed, retire))
                    }
                    .boxed(),
                );
                if legacy {
                    break;
                }
            }
            if jobs.is_empty() {
                break;
            }
            let mut prepared = Vec::new();
            for job in futures_util::future::join_all(jobs).await {
                let (key, file, overlay, pages, legacy, mut trimmed, mut retire) = job?;
                let (bytes, cardinality) = self.selection_bytes(&pages)?;
                let name = format!("selection-{}", file.data().file_id());
                self.issue_object(
                    state,
                    &name,
                    ObjectKind::Selection,
                    bytes,
                    format.limits().zonemap,
                )
                .await?;
                if legacy {
                    state.finish_uploads().await?;
                    trimmed = self
                        .trim_sparse(
                            Some(state),
                            deadline,
                            &file,
                            &overlay,
                            &pages,
                            self.cut.as_ref().map(|c| &c.columns),
                            &mut retire,
                        )
                        .await?;
                }
                prepared.push((key, file, name, cardinality, trimmed, retire));
            }
            state.finish_uploads().await?;
            for (key, file, name, cardinality, trimmed, retire) in prepared {
                let object = state.receipt(&name)?;
                self.retire_selection(state, &file, None, &mut retired)
                    .await?;
                for old in retire {
                    retired.push(&self.writer, &old)?;
                }
                let mode = if cardinality == file.data().row_count() {
                    SelectionMode::All
                } else {
                    SelectionMode::Flat(object)
                };
                let deleted = Arc::new(
                    SelectionRoot::new(
                        previous.identity.table_id.clone(),
                        previous.identity.history_id.clone(),
                        key.file_id().into(),
                        file.data().row_count(),
                        cardinality,
                        mode,
                    )
                    .map_err(format_error)?,
                );
                let patches = if let Some(mut trimmed) = trimmed {
                    retain_trimmed_statistics(
                        &mut trimmed,
                        self.cut.as_ref().and_then(|cut| cut.columns.get(&key)),
                        &self.writer,
                        &mut statistics_reservations,
                    )?;
                    let refs = trimmed.patches.clone();
                    zonemap_entries.push(trimmed);
                    refs
                } else {
                    file.patches().clone()
                };
                let file = FileState::new(
                    &previous.identity.table_id,
                    &previous.identity.history_id,
                    file.data().clone(),
                    deleted,
                )
                .map_err(format_error)?
                .with_patches(patches);
                charge(
                    &mut mutation_bytes,
                    key.encoded().len() as u64 + 4096,
                    self.config.memory_bytes,
                )?;
                file_changes.push(FileChange {
                    closing: None,
                    key: key.clone(),
                    value: Some(file),
                    floor: None,
                });
            }
        }
        if let Some(cut) = &self.cut {
            self.publish_columns(
                &cut.columns,
                state,
                &previous,
                &mut zonemap_entries,
                &mut file_changes,
                &mut retired,
            )
            .await?;
        }
        let mut segments = Vec::new();
        let mut revision_changes = Vec::new();
        let mut operation_changes = Vec::new();
        let mut covered = self.view.checkpoint_csn();
        let mut records = Vec::new();
        let mut pending_result_bytes = 0_u64;
        let result_flush_bytes = (format.limits().result_segment.decoded / 2).max(1);
        for raw in self.view.tail().records() {
            if covered.checked_add(1) != Some(raw.record.csn) {
                return Err(corrupt("checkpoint result gap"));
            }
            covered = raw.record.csn;
            let body = match &raw.record.body {
                CommitBody::Schema { definition } => {
                    let reference = self
                        .object(
                            state,
                            &format!("schema-revision-{}", raw.record.csn),
                            ObjectKind::Schema,
                            serde_json::to_vec(definition).map_err(corrupt)?,
                            format.limits().schema,
                        )
                        .await?;
                    OriginalResult::Schema {
                        definition: reference,
                    }
                }
                CommitBody::Data {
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
            let estimated_bytes = match &body {
                OriginalResult::Schema { .. } => 256,
                OriginalResult::Data { operation_id, .. } => 128 + operation_id.len() as u64,
            };
            records.push(
                RevisionRecord::new(
                    raw.record.csn,
                    *self.view.schema().fingerprint(),
                    body,
                    format.limits().result_segment,
                )
                .map_err(format_error)?,
            );
            pending_result_bytes = pending_result_bytes.saturating_add(estimated_bytes);
            if pending_result_bytes >= result_flush_bytes || records.len() >= 4096 {
                self.segment(
                    state,
                    &mut records,
                    &mut segments,
                    &mut revision_changes,
                    &mut operation_changes,
                    &mut mutation_bytes,
                )
                .await?;
                pending_result_bytes = 0;
            }
        }
        if covered != self.view.indexed_csn() {
            return Err(corrupt("incomplete result coverage"));
        }
        if !records.is_empty() {
            self.segment(
                state,
                &mut records,
                &mut segments,
                &mut revision_changes,
                &mut operation_changes,
                &mut mutation_bytes,
            )
            .await?;
        }
        self.finish_segments(
            state,
            &mut segments,
            &mut revision_changes,
            &mut operation_changes,
        )
        .await?;
        operation_changes.sort_by(|a, b| a.key.cmp(&b.key));
        if operation_changes.windows(2).any(|w| w[0].key == w[1].key) {
            return Err(corrupt("operation result duplicate"));
        }
        let mut operation_tree =
            self.tree(DirectoryKind::Operation, previous.operations.clone())?;
        operation_tree.unique_insert = Some("operation already in base");
        let operations = self
            .directory(state, "operations", operation_tree, operation_changes)
            .await?;
        let exact = if let Some(exact) = physical_exact {
            exact
        } else {
            let primary_changes = crate::resources::pressure::blocking(move || pk_writer.finish())
                .await
                .map_err(crate::checkpoint::worker_error)??;
            self.exact_directory(state, &previous, target, primary_changes, &mut retired)
                .await?
        };
        let relocated = commit.map(Arc::new);
        if let (Some(mapping), Some(lease)) = (&self.mapping, state.commit_lease.as_mut()) {
            lease.keep_mapping(mapping.inputs.len());
        }
        let files = self
            .file_metadata(state, &previous, zonemap_entries, &file_changes)
            .await?;
        let catalog = self.table.upgrade().and_then(|table| {
            prepare_compaction_catalog(
                &table,
                &previous,
                generation,
                &files,
                &file_changes,
                |key, field, block| self.cut.as_ref()?.columns.get(key)?.known(field, block),
            )
        });

        let revisions = self
            .directory(
                state,
                "revisions",
                self.tree(DirectoryKind::Revision, previous.revisions.clone())?,
                revision_changes,
            )
            .await?;
        self.seal(
            state,
            &head,
            Roots {
                schema,
                retired,
                manifest_limit,
                generation,
                target,
                exact,
                files,
                operations,
                revisions,
                catalog,
                relocation: self.mapping.clone().map(|mapping| Relocation {
                    verified: relocated.expect("relocation commit"),
                    mapping,
                    outputs: output_states,
                }),
            },
        )
    }

    fn seal(
        &self,
        state: &FreezeState,
        head: &ReadView,
        roots: Roots,
    ) -> Result<Frozen, EngineError> {
        let Roots {
            schema,
            retired,
            manifest_limit,
            generation,
            target,
            exact,
            files,
            operations,
            revisions,
            catalog,
            relocation,
        } = roots;
        let previous = head
            .directories()
            .ok_or_else(|| corrupt("missing captured directories"))?;
        let format = previous.format.clone();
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
            retired: &'a RetirementCandidates,
            schema: &'a ObjectRef,
            pk: Option<&'a crate::directory::bbtree::persist::Remote>,
            zonemap_index: &'a ObjectRef,
            deletions: &'a ObjectRef,
            operations: &'a Option<Arc<PageRef>>,
            revisions: &'a Option<Arc<PageRef>>,
            coverage: Coverage,
            operation_count: u64,
            limits: &'a AnalyticsFormatLimits,
        }
        let manifest = Manifest {
            format: "kivodb.manifest/analytics-1",
            table: &previous.identity.table_id,
            history: &previous.identity.history_id,
            generation,
            checkpoint: target,
            publication: self.output.publication(),
            parent: head.base_manifest(),
            retired: &retired,
            schema: &schema,
            pk: Some(exact.metadata()),
            zonemap_index: &files.index,
            deletions: &files.deletions,
            operations: &operations,
            revisions: &revisions,
            coverage,
            operation_count: operations_count,
            limits: format.limits(),
        };
        let bytes = control::encode(&manifest, manifest_limit).map_err(|e| match e {
            ControlError::ResourceExhausted => crate::checkpoint::capacity(
                "analytics manifest",
                manifest_limit as u64 + 1,
                manifest_limit as u64,
            ),
            e => corrupt(e),
        })?;
        let root_bytes = [&operations, &revisions]
            .into_iter()
            .flatten()
            .map(|p| {
                (p.pack().object().key().len() + p.pack().object().version().len() + 512) as u64
            })
            .sum::<u64>()
            + (64 << 10);
        let mut inputs = Vec::new();
        for view in [self.view.as_ref(), head] {
            let root = view
                .protection
                .clone()
                .ok_or_else(|| corrupt("missing input root capability"))?;
            if !inputs.iter().any(|old| Arc::ptr_eq(old, &root)) {
                inputs.push(root);
            }
        }
        #[cfg(test)]
        if self.mapping.is_some() {
            self.table()?
                .publication_hooks
                .physical_seals
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let sealed = self.output.seal(bytes, inputs)?;
        Ok(Frozen {
            construction: sealed.construction,
            upload_work: state.upload_work.clone(),
            relocation,
            catalog,
            snapshot: DirectorySnapshot {
                identity: previous.identity.clone(),
                manifest: None,
                generation,
                checkpoint: target,
                exact: Some(exact.into_version()),
                files: Some(files),
                operations,
                revisions,
                format,
                lease: Some(Retained::from_arc(
                    self.writer.reserve_artifact_metadata(root_bytes)?,
                )),
            },
            bytes: sealed.bytes,
        })
    }
}

#[cfg(test)]
static UNCOVERED_FIXTURES: std::sync::Mutex<BTreeSet<(String, String)>> =
    std::sync::Mutex::new(BTreeSet::new());

#[cfg(test)]
#[must_use]
pub(in crate::write) struct UncoveredFixture((String, String));

#[cfg(test)]
impl Drop for UncoveredFixture {
    fn drop(&mut self) {
        UNCOVERED_FIXTURES.lock().unwrap().remove(&self.0);
    }
}

#[cfg(test)]
pub(in crate::write) fn register_uncovered_fixture(
    identity: &crate::common::identity::TableHistory,
) -> UncoveredFixture {
    let key = (identity.table_id.clone(), identity.history_id.clone());
    assert!(UNCOVERED_FIXTURES.lock().unwrap().insert(key.clone()));
    UncoveredFixture(key)
}

#[cfg(test)]
fn uncovered_fixture(identity: &crate::common::identity::TableHistory) -> bool {
    UNCOVERED_FIXTURES
        .lock()
        .unwrap()
        .contains(&(identity.table_id.clone(), identity.history_id.clone()))
}
