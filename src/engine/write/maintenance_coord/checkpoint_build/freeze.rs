//! Freeze one proposal against the current visible directories.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::{FreezeState, Frozen, Proposal, Ready, Relocation, RetirementCandidates, charge};
use crate::checkpoint::analytics::{format_error, schedule_error};
use crate::checkpoint::compaction::catalog::{Catalog, FileChange};
use crate::checkpoint::compaction::fanout::Bounds;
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
    SelectionRoot, SubtreeSummary, read, row_selection, selection_span,
};
use crate::visibility::ReadView;
use crate::wal::{CommitBody, SchemaDefinition};
use crate::write::table_core::{
    check_compaction_enabled, compaction_lock, prepare_compaction_catalog,
};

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
        let commit = if let Some(mapping) = &self.mapping {
            // A freeze retry must reacquire the map allowance before rebuilding.
            let lease = state
                .commit_lease
                .as_mut()
                .expect("commit lease")
                .prepare()?;
            let table = self.table.upgrade().ok_or(EngineError::Closed)?;
            let policy = compaction_lock(&table)?;
            let (candidate, catalog) = policy.commit_inputs()?;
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
                        file.rows,
                    )
                })
                .collect();
            Some(
                crate::checkpoint::compaction::commit::prepare(
                    mapping.clone(),
                    &candidate,
                    self.view
                        .directories()
                        .expect("captured directories")
                        .clone(),
                    previous.clone(),
                    &catalog,
                    outputs,
                    self.deletions.as_ref(),
                    &self.table()?.service.config.compaction,
                    deadline,
                    lease,
                    state.page_work.clone().expect("compaction page allowance"),
                )
                .await?,
            )
        } else {
            None
        };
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
                let policy =
                    compaction_lock(self.table.upgrade().ok_or(EngineError::Closed)?.as_ref())?;
                return Err(policy.no_benefit_error()?);
            }
        }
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
            let table = self.table.upgrade().ok_or(EngineError::Closed)?;
            check_compaction_enabled(&table)?;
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
        let mut zonemap_entries = Vec::new();
        let mut statistics_reservations = Vec::new();
        let statistics_schema =
            crate::checkpoint::analytics::metadata::statistics_schema(self.view.schema());
        // Upload data, sparse, and bloom artifacts with bounded concurrency and
        // immediately drop each local temporary file once S3 confirms its identity.
        self.upload_files(
            state,
            &self.writer,
            deadline,
            self.config.upload_concurrency,
            false,
        )
        .await?;
        if let Some(changes) = &self.ordinal {
            let exact = crate::directory::checkpoint::Completed::carry(&previous)?;
            self.publish_columns(
                changes,
                state,
                &previous,
                &mut zonemap_entries,
                &mut file_changes,
                &mut retired,
            )
            .await?;
            let catalog = self.table.upgrade().and_then(|table| {
                prepare_compaction_catalog(
                    &table,
                    &previous,
                    generation,
                    &file_changes,
                    |key, field, block| changes.get(key)?.known(field, block),
                )
            });
            let files = self
                .file_metadata(state, &previous, zonemap_entries, &file_changes)
                .await?;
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
        let sorted = state
            .data
            .sorted
            .open_async(self.config.analytics_sort_chunk_bytes())
            .await?;
        let mut sorted = sorted;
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
                statistics = tokio::task::spawn_blocking(move || {
                    sources
                        .into_iter()
                        .map(|(source, block)| {
                            use std::io::Read;
                            let mut file = std::fs::File::open(source.path())
                                .map_err(crate::checkpoint::io)?;
                            if file.metadata().map_err(crate::checkpoint::io)?.len()
                                != source.length()
                            {
                                return Err(corrupt("staged statistics length"));
                            }
                            let mut bytes =
                                vec![0; usize::try_from(source.length()).map_err(corrupt)?];
                            file.read_exact(&mut bytes).map_err(crate::checkpoint::io)?;
                            if crate::object_store::digest(&bytes) != source.digest() {
                                return Err(corrupt("staged statistics digest"));
                            }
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
                refs.push((Some(*key), bloom_ref));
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
                patches: Default::default(),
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
            output_states.push(file_state.clone());
            charge(
                &mut mutation_bytes,
                4096 + file_key.encoded().len() as u64,
                self.config.memory_bytes,
            )?;
            file_changes.push(FileChange {
                key: file_key.clone(),
                value: Some(file_state),
                floor: Some(file.floor),
            });
            for ordinal in 0..file.rows {
                let row = sorted
                    .next_async()
                    .await?
                    .ok_or_else(|| corrupt("missing final file row"))?;
                if row.cluster < file.cluster_min || row.cluster > file.cluster_max {
                    return Err(corrupt("final cluster extent"));
                }
                let mut skip_pk = false;
                if let (Some(commit), Some(mapping)) = (&commit, &self.mapping) {
                    let origin = commit
                        .origins
                        .get(&(i, ordinal))
                        .ok_or_else(|| corrupt("missing output origin"))?;
                    expectations.insert(
                        row.primary.clone(),
                        ExactLocation {
                            stamp: MutationStamp {
                                csn: row.csn,
                                mutation_ordinal: row.mutation,
                            },
                            file: FileKey::from_file(mapping.inputs[origin.input].data()),
                            ordinal: origin.ordinal,
                        },
                    );
                    if origin.deleted {
                        expected_skips.insert(row.primary.clone());
                        skip_pk = true;
                    }
                }
                if !skip_pk {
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
        if sorted.next_async().await?.is_some() {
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
        for key in &self.removed {
            charge(
                &mut mutation_bytes,
                key.encoded().len() as u64 + 256,
                self.config.memory_bytes,
            )?;
            file_changes.push(FileChange {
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
                .ok_or_else(|| corrupt("retired input absent from head"))?;
            self.retire_file(state, &file, &mut retired).await?;
        }
        let mut hits = match &self.cut {
            Some(cut) => Some(cut.open(self.config.analytics_sort_chunk_bytes()).await?),
            None => None,
        };
        let mut live = self.view.roots().overlays();
        loop {
            let entry;
            let (key, overlay) = if let Some(hits) = &mut hits {
                let Some(next) = hits.next(&previous, &self.config).await? else {
                    break;
                };
                entry = next;
                (&entry.0, &entry.1)
            } else {
                let Some(next) = live.next() else { break };
                next
            };
            let file = previous
                .files
                .as_ref()
                .ok_or_else(|| corrupt("missing file metadata"))?
                .file(key)
                .map_err(format_error)?
                .ok_or_else(|| corrupt("overlay file absent from captured directory"))?;
            if FileKey::from_file(file.data()) != *key {
                return Err(corrupt("overlay FileID"));
            }
            bound(
                "selection directory mutations",
                overlay.page_numbers().len() as u64 * 512 + mutation_bytes,
                self.config.memory_bytes,
            )?;
            let mut changes = BTreeMap::new();
            for number in overlay.page_numbers() {
                let (start, end) =
                    selection_span(file.data().row_count(), number).map_err(format_error)?;
                let prior = self
                    .prior_deletions(&previous, &file, number, deadline)
                    .await?;
                if !prior.belongs_to(overlay.domain()) || prior.cardinality() > end - start {
                    return Err(corrupt("deletion source domain"));
                }
                let mut positions = Vec::new();
                let mut prior_count = 0;
                let hidden = overlay.page_mask(number);
                for ordinal in start..end {
                    let deleted = prior.contains(ordinal).map_err(format_error)?;
                    prior_count += u64::from(deleted);
                    if deleted || hidden(ordinal - start).map_err(format_error)? {
                        positions.push(ordinal);
                    }
                }
                if prior_count != prior.cardinality() {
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
                    format.limits().selection_page,
                )
                .map_err(format_error)?
                .ok_or_else(|| corrupt("empty changed deletion page"))?;
                changes.insert(number, page);
            }
            let (object, cardinality) = self.selection_object(state, &file, changes).await?;
            if cardinality == file.data().row_count() {
                self.retire_selection(state, &file, None, &mut retired)
                    .await?;
            } else {
                let numbers: Vec<_> = overlay.page_numbers().collect();
                self.retire_selection(state, &file, Some(&numbers), &mut retired)
                    .await?;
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
            let patches = if let Some(trimmed) = self
                .trim_sparse(
                    state,
                    &file,
                    overlay,
                    &previous,
                    self.cut.as_ref().map(|cut| &cut.columns),
                    &mut retired,
                )
                .await?
            {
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
                key: key.clone(),
                value: Some(file),
                floor: None,
            });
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
        self.check_exact_origins(&previous, &expectations, &expected_skips)?;
        let primary_changes = tokio::task::spawn_blocking(move || pk_writer.finish())
            .await
            .map_err(crate::checkpoint::worker_error)??;
        let exact = self
            .exact_directory(state, &previous, target, primary_changes, &mut retired)
            .await?;
        // The origin and PK maps are dead before the zonemap workspace
        // opens. Keep the mapping readers and relocated deletions charged.
        drop(expectations);
        drop(expected_skips);
        let relocated = commit.map(|verified| verified.deleted);
        if let (Some(deleted), Some(mapping), Some(lease)) =
            (&relocated, &self.mapping, state.commit_lease.as_mut())
        {
            let rows = deleted.iter().map(|d| d.len() as u64).sum();
            lease.keep_deletions(rows, mapping.inputs.len());
        }
        let catalog = self.table.upgrade().and_then(|table| {
            prepare_compaction_catalog(
                &table,
                &previous,
                generation,
                &file_changes,
                |key, field, block| self.cut.as_ref()?.columns.get(key)?.known(field, block),
            )
        });
        let files = self
            .file_metadata(state, &previous, zonemap_entries, &file_changes)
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
                    page_work: state.page_work.clone().expect("compaction page allowance"),
                    mapping,
                    outputs: output_states,
                    deleted: relocated.expect("relocation commit"),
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
